"""Escrow-lease spend caps on DynamoDB.

A tenant's BUDGET row holds `available` micro-dollars. Each run draws a chunk
into its own LEASE row and spends from that, so the hot path touches only the
run's item. The cap holds because `available` can only drop through a
conditional write (`available >= grant`), and money returns to it only by
zeroing a lease in the same transaction:

    cap = available + Σ lease.remaining + Σ lease.spent

charge() can carry preconditions in the same transaction (the step's journal
Put, the loop-window count), so a step is claimed if and only if it is paid for.
(boto3 fills in a ClientRequestToken for every TransactWriteItems call and reuses
it on its own retries, so a retry after a lost response is a no-op, not a second
charge.)

A run is bound to the tenant and agent that opened it, and closeRun marks the
lease closed: a closed run can still replay its completed steps but never spends
again, so a run id can't be reused.
"""
import random
import time

from botocore.exceptions import ClientError

CHUNK_MICROS = 100_000  # $0.10 per lease draw
LEASE_TTL_S = 900
CONFLICT_RETRIES = 6
EMPTY_LEASE_TTL_S = 30 * 86400  # same as completed steps' retention


class BudgetExhausted(Exception):
    pass


class PreconditionFailed(Exception):
    """One of the caller's precondition items failed its condition; nothing was written or charged."""

    def __init__(self, index):
        super().__init__(f"precondition {index} failed")
        self.index = index


class Contention(Exception):
    """Gave up after repeated TransactionConflicts. Nothing was charged."""


def _n(v):
    return {"N": str(v)}


def _code(e):
    return e.response["Error"]["Code"]


def _reasons(e):
    """Per-item cancellation codes of a TransactionCanceledException ('None' for items that were fine)."""
    return [r.get("Code", "None") for r in e.response.get("CancellationReasons", [])]


_RETRY_CODES = {"TransactionConflict", "ThrottlingError", "ProvisionedThroughputExceeded", "RequestLimitExceeded"}


def _should_retry(reasons):
    return any(r in _RETRY_CODES for r in reasons)


def _backoff(attempt):
    time.sleep(random.uniform(0, 0.01 * 2 ** attempt))


class Budget:
    def __init__(self, ddb, table, chunk=CHUNK_MICROS, lease_ttl=LEASE_TTL_S, clock=time.time):
        self.ddb, self.table, self.chunk, self.lease_ttl, self.clock = ddb, table, chunk, lease_ttl, clock

    def _budget_key(self, tenant):
        return {"pk": {"S": f"TENANT#{tenant}"}, "sk": {"S": "BUDGET"}}

    def _lease_key(self, run):
        return {"pk": {"S": f"RUN#{run}"}, "sk": {"S": "LEASE"}}

    def create(self, tenant, cap_micros):
        """Create a tenant budget. No-op if it already exists."""
        try:
            self.ddb.put_item(
                TableName=self.table,
                Item={**self._budget_key(tenant), "cap": _n(cap_micros), "available": _n(cap_micros)},
                ConditionExpression="attribute_not_exists(pk)",
            )
        except ClientError as e:
            if _code(e) != "ConditionalCheckFailedException":
                raise

    def available(self, tenant):
        item = self.ddb.get_item(TableName=self.table, Key=self._budget_key(tenant), ConsistentRead=True).get("Item")
        return int(item["available"]["N"]) if item else 0

    def adjust(self, tenant, delta_micros):
        """Raise or lower a tenant's cap. `cap` and `available` move together, so the invariant holds;
        lowering is refused if it would take `available` below zero (money already leased stays leased)."""
        item = self.ddb.get_item(TableName=self.table, Key=self._budget_key(tenant), ConsistentRead=True).get("Item")
        if not item:
            raise KeyError(f"no budget for tenant {tenant}")
        old = int(item["cap"]["N"])
        # Conditioned on the cap just read, so an SDK retry after a lost response can't apply the change twice.
        cond = "cap = :old" + (" AND available >= :neg" if delta_micros < 0 else "")
        values = {":d": _n(delta_micros), ":old": _n(old), **({":neg": _n(-delta_micros)} if delta_micros < 0 else {})}
        self.ddb.update_item(TableName=self.table, Key=self._budget_key(tenant),
                             UpdateExpression="SET cap = cap + :d, available = available + :d",
                             ConditionExpression=cond, ExpressionAttributeValues=values)
        return old + delta_micros

    def _transact(self, items):
        """Run a transaction. Returns None on success, else the per-item cancellation codes."""
        try:
            self.ddb.transact_write_items(TransactItems=items)
            return None
        except ClientError as e:
            if _code(e) == "TransactionCanceledException":
                return _reasons(e)
            if _code(e) == "TransactionConflictException":
                return ["TransactionConflict"] * len(items)
            if _code(e) in ("ThrottlingException", "ProvisionedThroughputExceededException", "RequestLimitExceeded"):
                return ["ThrottlingError"] * len(items)  # botocore's own retries ran out; nothing was written
            raise

    def _grants(self, run, cost, tenant, agent):
        """(grant, lease remaining it assumes) to try in order: a full chunk, then only the shortfall, so the
        last cents of a tenant stay usable even when part of them already sits in this run's lease.
        (None, None) means the lease changed since the fast path failed (a draw, refund or close landed): retry."""
        first = max(self.chunk, cost)
        yield first, None
        item = self.ddb.get_item(TableName=self.table, Key=self._lease_key(run), ConsistentRead=True).get("Item")
        if not item or "remaining" not in item:
            if cost < first:  # includes a free call on a new run: it needs the lease, not money
                yield cost, None
            return
        r = int(item["remaining"]["N"])
        usable = ("closed" not in item and item.get("tenant", {}).get("S") == tenant
                  and (agent is None or item.get("agent", {}).get("S", agent) == agent))
        if r >= cost or not usable:  # the lease changed since the fast path failed: start over
            yield None, None
            return
        if cost - r < first:
            yield cost - r, r

    def charge(self, tenant, run, cost, pre=(), agent=None):
        """Debit `cost` from the run's lease, drawing from the tenant when the lease runs low.

        pre: TransactWriteItems items to commit atomically with the debit. If one fails its condition,
        raises PreconditionFailed(index of the first that failed), whatever the budget says, so a
        replay (step already exists) never fails for lack of money.
        agent: if given, the run is bound to it on first draw and refused to anyone else.
        Raises PermissionError if the run is closed or belongs to another tenant or agent.
        """
        pre = list(pre)
        who = "tenant = :t" + (" AND #agent = :a" if agent else "")
        who_values = {":t": {"S": tenant}, **({":a": {"S": agent}} if agent else {})}
        names = {"ExpressionAttributeNames": {"#agent": "agent"}} if agent else {}  # reserved word

        def failed_pre(reasons):
            return next((i for i in range(len(pre)) if reasons[i] == "ConditionalCheckFailed"), None)
        for attempt in range(CONFLICT_RETRIES):
            exp = int(self.clock()) + self.lease_ttl
            # Fast path: spend from the run's lease. No expiry check: release() only takes a lease
            # whose `remaining` it just read, so it can't race this write.
            fast = {"Update": {
                "TableName": self.table, "Key": self._lease_key(run),
                "UpdateExpression": "SET remaining = remaining - :c, spent = spent + :c, expires_at = :exp",
                "ConditionExpression": f"{who} AND remaining >= :c AND attribute_not_exists(closed)",
                "ExpressionAttributeValues": {":c": _n(cost), ":exp": _n(exp), **who_values}, **names,
            }}
            reasons = self._transact(pre + [fast])
            if reasons is None:
                return
            # Retryable codes first: a conflict on one item can sit next to a failed condition on another,
            # and the failed condition may not be the real answer (e.g. our own step mid-update).
            if _should_retry(reasons):
                _backoff(attempt)
                continue
            if failed_pre(reasons) is not None:
                raise PreconditionFailed(failed_pre(reasons))
            if reasons[-1] != "ConditionalCheckFailed":
                raise RuntimeError(f"unexpected cancellation on charge: {reasons}")
            # Slow path: draw a chunk (or, if the tenant has less than a chunk left, just the shortfall).
            conflict = False
            for grant, expect in self._grants(run, cost, tenant, agent):
                if grant is None:
                    conflict = True
                    break
                draw = {"Update": {
                    "TableName": self.table, "Key": self._budget_key(tenant),
                    "UpdateExpression": "SET available = available - :g",
                    "ConditionExpression": "available >= :g",
                    "ExpressionAttributeValues": {":g": _n(grant)},
                }}
                # A run is bound to the tenant (and agent) that opened it, and never spends after closeRun.
                cond = f"(attribute_not_exists(tenant) OR ({who})) AND attribute_not_exists(closed)"
                if expect is not None:
                    cond += " AND remaining = :r"  # the shortfall grant assumes this balance
                elif grant != max(self.chunk, cost):
                    cond += " AND attribute_not_exists(remaining)"
                top_up = {"Update": {
                    "TableName": self.table, "Key": self._lease_key(run),
                    "UpdateExpression": (
                        "SET tenant = :t, remaining = if_not_exists(remaining, :z) + :net, "
                        "spent = if_not_exists(spent, :z) + :c, expires_at = :exp"
                        + (", #agent = :a" if agent else "")
                    ),
                    "ConditionExpression": cond,
                    "ExpressionAttributeValues": {
                        ":z": _n(0), ":net": _n(grant - cost), ":c": _n(cost), ":exp": _n(exp), **who_values,
                        **({":r": _n(expect)} if expect is not None else {}),
                    }, **names,
                }}
                reasons = self._transact(pre + [draw, top_up])
                if reasons is None:
                    return
                if _should_retry(reasons):
                    conflict = True
                    break
                if failed_pre(reasons) is not None:
                    raise PreconditionFailed(failed_pre(reasons))
                if reasons[-1] == "ConditionalCheckFailed":
                    if grant != max(self.chunk, cost):
                        conflict = True  # the lease moved since we read it; start over
                        break
                    raise PermissionError(f"run {run} is closed or belongs to another tenant or agent")
                if reasons[-2] != "ConditionalCheckFailed":
                    raise RuntimeError(f"unexpected cancellation on draw: {reasons}")
                # Budget condition failed: try the smaller grant, if any.
            if not conflict:
                raise BudgetExhausted(f"tenant {tenant} cannot fund {cost} micros")
            _backoff(attempt)
        raise Contention(f"charge for run {run} kept conflicting")

    def refund(self, run, cost, extra=()):
        """Undo a charge whose tool never ran. `extra` items (drop the step claim, undo the loop-window
        count) commit in the same transaction."""
        undo = {"Update": {
            "TableName": self.table, "Key": self._lease_key(run),
            "UpdateExpression": "SET remaining = remaining + :c, spent = spent - :c",
            "ConditionExpression": "spent >= :c",
            "ExpressionAttributeValues": {":c": _n(cost)},
        }}
        for attempt in range(CONFLICT_RETRIES):
            reasons = self._transact(list(extra) + [undo])
            if reasons is None:
                return True
            if not _should_retry(reasons):
                return False  # step no longer ours, or nothing to refund
            _backoff(attempt)
        raise Contention(f"refund for run {run} kept conflicting")

    def release(self, run, tenant=None, agent=None, only_expired=False, close=False):
        """Return a run's unspent lease to its tenant. Safe to race with charge().

        tenant / agent: if given, refuse to release a run that belongs to someone else.
        only_expired: used by the reclaimer so it never takes money from a live run (and never closes it,
        so a crashed agent can still restart the run and replay it).
        close: closeRun. The run keeps its journal for replay but can never spend again.
        """
        for attempt in range(CONFLICT_RETRIES):
            item = self.ddb.get_item(TableName=self.table, Key=self._lease_key(run), ConsistentRead=True).get("Item")
            if not item:
                if not (close and tenant):
                    return 0
                # Closed before its first charge: leave a closed, empty lease so the run can never open later.
                try:
                    self.ddb.put_item(TableName=self.table, ConditionExpression="attribute_not_exists(pk)", Item={
                        **self._lease_key(run), "tenant": {"S": tenant}, **({"agent": {"S": agent}} if agent else {}),
                        "remaining": _n(0), "spent": _n(0), "expires_at": _n(int(self.clock())),
                        # It holds no money, so it may expire (with the journal's retention) instead of piling up.
                        "closed": _n(int(self.clock())), "ttl": _n(int(self.clock()) + EMPTY_LEASE_TTL_S)})
                    return 0
                except ClientError as e:
                    if _code(e) != "ConditionalCheckFailedException":
                        raise
                    continue  # a first charge just created the lease; release that instead
            if tenant is not None and item["tenant"]["S"] != tenant:
                raise PermissionError(f"run {run} belongs to another tenant")
            if agent is not None and item.get("agent", {}).get("S", agent) != agent:
                raise PermissionError(f"run {run} belongs to another agent")
            r, owner = int(item["remaining"]["N"]), item["tenant"]["S"]
            if r == 0 and (not close or "closed" in item):
                return 0
            now = int(self.clock())
            if only_expired and int(item["expires_at"]["N"]) > now:
                return 0
            condition = "remaining = :r" + (" AND expires_at <= :now" if only_expired else "")
            values = {":z": _n(0), ":r": _n(r), **({":now": _n(now)} if only_expired else {}),
                      **({":closed": _n(now)} if close else {})}
            items = [{"Update": {
                "TableName": self.table, "Key": self._lease_key(run),
                "UpdateExpression": "SET remaining = :z" + (", closed = :closed" if close else ""),
                # Optimistic: a concurrent charge changes `remaining` and we retry.
                "ConditionExpression": condition,
                "ExpressionAttributeValues": values,
            }}]
            if r:
                items.append({"Update": {
                    "TableName": self.table, "Key": self._budget_key(owner),
                    "UpdateExpression": "SET available = available + :r",
                    "ExpressionAttributeValues": {":r": _n(r)},
                }})
            reasons = self._transact(items)
            if reasons is None:
                return r
            _backoff(attempt)
        raise Contention(f"release of run {run} kept losing races")
