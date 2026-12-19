"""Append-only step journal: idempotent tool calls and deterministic crash replay.

A step is claimed by a conditional Put that commits in the same transaction as
its charge (see Budget.charge). Each claim carries a random attempt id, so a
slow attempt can't finish a step that an operator has since resolved and retried.

States: IN_FLIGHT -> COMPLETED, or IN_FLIGHT -> UNKNOWN when the upstream call
failed after it may have run. Never "exactly once": an UNKNOWN step is refused
until an operator checks the tool and resolves it (ran / did not run).

Only COMPLETED steps expire (table TTL). IN_FLIGHT and UNKNOWN steps stay until
resolved, so time alone never lets an ambiguous call run again.
"""
import json
import time

from botocore.exceptions import ClientError

STALE_AFTER_S = 120  # an IN_FLIGHT step this old has outlived any gateway invocation (20 s timeout)
RESULT_LIMIT_BYTES = 350_000  # DynamoDB items cap at 400 KB; leave room for the other attributes
RETENTION_S = 30 * 86400  # steps expire via table TTL; a run must finish (or be replayed) within this


class StepConflict(Exception):
    def __init__(self, reason):
        super().__init__(reason)
        self.reason = reason  # IN_FLIGHT | UNKNOWN | ARGS_MISMATCH


RESULT_NOT_RETAINED = -32007
FINISH_CONFLICT_RETRIES = 4  # backoff 50 + 100 + 200 ms; conflicts are answered at once, so this adds well under 1 s


class Journal:
    def __init__(self, ddb, table, clock=time.time, retention_s=RETENTION_S):
        self.ddb, self.table, self.clock, self.retention_s = ddb, table, clock, retention_s

    def _key(self, run, step):
        # Zero-padded so steps sort in order within a run.
        return {"pk": {"S": f"RUN#{run}"}, "sk": {"S": f"STEP#{int(step):06d}"}}

    def claim_put(self, run, step, args_hash, agent, tenant, tool, attempt, cost=0, window=None):
        """TransactWriteItems Put that claims a step if nobody has. No TTL until it completes.
        window: the loop-breaker item's sort key, so `resolve --not-ran` can take the count back."""
        now = int(self.clock())
        return {"Put": {
            "TableName": self.table,
            "Item": {
                **self._key(run, step), "state": {"S": "IN_FLIGHT"}, "args_hash": {"S": args_hash},
                "agent": {"S": agent}, "tenant": {"S": tenant}, "tool": {"S": tool}, "attempt": {"S": attempt},
                "cost": {"N": str(cost)}, "started_at": {"N": str(now)},
                **({"window": {"S": window}} if window else {}),
            },
            "ConditionExpression": "attribute_not_exists(pk)",
        }}

    def claim_delete(self, run, step, attempt):
        """TransactWriteItems Delete that drops our own claim, before the tool ran."""
        return {"Delete": {
            "TableName": self.table, "Key": self._key(run, step),
            "ConditionExpression": "attempt = :a AND #state = :in_flight",
            "ExpressionAttributeNames": {"#state": "state"},
            "ExpressionAttributeValues": {":a": {"S": attempt}, ":in_flight": {"S": "IN_FLIGHT"}},
        }}

    def get(self, run, step):
        return self.ddb.get_item(TableName=self.table, Key=self._key(run, step), ConsistentRead=True).get("Item")

    @staticmethod
    def outcome_of(item, args_hash):
        """For a step someone else claimed: its stored outcome, or StepConflict."""
        if item["args_hash"]["S"] != args_hash:
            raise StepConflict("ARGS_MISMATCH")
        if item["state"]["S"] != "COMPLETED":
            raise StepConflict(item["state"]["S"])
        return json.loads(item["result"]["S"])

    def _finish(self, run, step, attempt, state, **attrs):
        names = {f"#{k}": k for k in attrs}
        values = {f":{k}": v for k, v in attrs.items()}
        sets = ", ".join(f"#{k} = :{k}" for k in attrs)
        for i in range(FINISH_CONFLICT_RETRIES):
            try:
                self.ddb.update_item(
                    TableName=self.table,
                    Key=self._key(run, step),
                    UpdateExpression=f"SET #state = :state, {sets}",
                    # Only the attempt that claimed the step may finish it (an operator reset + retry starts a new one).
                    ConditionExpression="#state = :in_flight AND attempt = :attempt",
                    ExpressionAttributeNames={"#state": "state", **names},
                    ExpressionAttributeValues={":state": {"S": state}, ":in_flight": {"S": "IN_FLIGHT"},
                                               ":attempt": {"S": attempt}, **values},
                )
                return
            except ClientError as e:
                # A duplicate of this call is mid-transaction on the step (its claim is about to fail). The
                # write is conditioned on our attempt, so retrying is safe; giving up would leave a step
                # that ran marked UNKNOWN. botocore doesn't retry this code itself.
                if e.response["Error"]["Code"] != "TransactionConflictException" or i == FINISH_CONFLICT_RETRIES - 1:
                    raise
                time.sleep(0.05 * 2 ** i)

    def complete(self, run, step, attempt, outcome, cost):
        """Record the tool's outcome. Returns False if it was too big to keep: the step still completes
        (the tool ran, so it must never run again), but a replay gets an error instead of the result."""
        body = json.dumps(outcome)
        size = len(body.encode())
        if size > RESULT_LIMIT_BYTES:
            # shortcut: oversized results aren't kept; spill them to S3 if a tool needs replayable big outputs.
            body = json.dumps({"error": {"code": RESULT_NOT_RETAINED,
                                         "message": f"the tool ran, but its {size}-byte result was too large to journal"}})
        now = int(self.clock())
        self._finish(run, step, attempt, "COMPLETED", result={"S": body}, cost={"N": str(cost)},
                     ended_at={"N": str(now)}, ttl={"N": str(now + self.retention_s)})
        return size <= RESULT_LIMIT_BYTES

    def mark_unknown(self, run, step, attempt, error, cost):
        self._finish(run, step, attempt, "UNKNOWN", error={"S": str(error)[:1000]}, cost={"N": str(cost)},
                     ended_at={"N": str(int(self.clock()))})

    # Both resolutions are bound to the attempt the operator inspected: if the step was resolved and retried
    # in the meantime, the new attempt is left alone.
    _UNSETTLED = "#state IN (:in_flight, :unknown) AND attempt = :attempt"

    def _unsettled_values(self, attempt):
        return {":in_flight": {"S": "IN_FLIGHT"}, ":unknown": {"S": "UNKNOWN"}, ":attempt": {"S": attempt}}

    def resolve_ran(self, run, step, attempt, outcome=None):
        """Operator checked the tool: the call ran. The step completes (stays charged) and never runs again.
        `outcome` is the tool's result if the operator has it; otherwise replays get a not-retained error."""
        outcome = outcome or {"error": {"code": RESULT_NOT_RETAINED,
                                        "message": "an operator confirmed the call ran; its result was not recorded"}}
        now = int(self.clock())
        self.ddb.update_item(
            TableName=self.table, Key=self._key(run, step),
            UpdateExpression="SET #state = :done, #result = :r, ended_at = :now, #ttl = :ttl",
            ConditionExpression=self._UNSETTLED,
            ExpressionAttributeNames={"#state": "state", "#result": "result", "#ttl": "ttl"},
            ExpressionAttributeValues={**self._unsettled_values(attempt), ":done": {"S": "COMPLETED"},
                                       ":r": {"S": json.dumps(outcome)}, ":now": {"N": str(now)},
                                       ":ttl": {"N": str(now + self.retention_s)}},
        )

    def resolve_delete(self, run, step, attempt):
        """TransactWriteItems Delete for an IN_FLIGHT/UNKNOWN step an operator confirmed did not run."""
        return {"Delete": {"TableName": self.table, "Key": self._key(run, step), "ConditionExpression": self._UNSETTLED,
                           "ExpressionAttributeNames": {"#state": "state"},
                           "ExpressionAttributeValues": self._unsettled_values(attempt)}}
