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

RESULT_LIMIT_BYTES = 350_000  # DynamoDB items cap at 400 KB; leave room for the other attributes
RETENTION_S = 30 * 86400  # steps expire via table TTL; a run must finish (or be replayed) within this


class StepConflict(Exception):
    def __init__(self, reason):
        super().__init__(reason)
        self.reason = reason  # IN_FLIGHT | UNKNOWN | ARGS_MISMATCH


RESULT_NOT_RETAINED = -32007


class Journal:
    def __init__(self, ddb, table, clock=time.time, retention_s=RETENTION_S):
        self.ddb, self.table, self.clock, self.retention_s = ddb, table, clock, retention_s

    def _key(self, run, step):
        # Zero-padded so steps sort in order within a run.
        return {"pk": {"S": f"RUN#{run}"}, "sk": {"S": f"STEP#{int(step):06d}"}}

    def claim_put(self, run, step, args_hash, agent, tenant, tool, attempt, cost=0):
        """TransactWriteItems Put that claims a step if nobody has. No TTL until it completes."""
        now = int(self.clock())
        return {"Put": {
            "TableName": self.table,
            "Item": {
                **self._key(run, step), "state": {"S": "IN_FLIGHT"}, "args_hash": {"S": args_hash},
                "agent": {"S": agent}, "tenant": {"S": tenant}, "tool": {"S": tool}, "attempt": {"S": attempt},
                "cost": {"N": str(cost)}, "started_at": {"N": str(now)},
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

    _STUCK = {"ConditionExpression": "#state IN (:in_flight, :unknown)",
              "ExpressionAttributeNames": {"#state": "state"}}

    def _stuck_values(self, **extra):
        return {"ExpressionAttributeValues": {":in_flight": {"S": "IN_FLIGHT"}, ":unknown": {"S": "UNKNOWN"}, **extra}}

    def resolve_ran(self, run, step, outcome=None):
        """Operator checked the tool: the call ran. The step completes (stays charged) and never runs again.
        `outcome` is the tool's result if the operator has it; otherwise replays get a not-retained error."""
        outcome = outcome or {"error": {"code": RESULT_NOT_RETAINED,
                                        "message": "an operator confirmed the call ran; its result was not recorded"}}
        now = int(self.clock())
        self.ddb.update_item(
            TableName=self.table, Key=self._key(run, step),
            UpdateExpression="SET #state = :done, #result = :r, ended_at = :now, #ttl = :ttl",
            ConditionExpression=self._STUCK["ConditionExpression"],
            ExpressionAttributeNames={"#state": "state", "#result": "result", "#ttl": "ttl"},
            **self._stuck_values(**{":done": {"S": "COMPLETED"}, ":r": {"S": json.dumps(outcome)},
                                    ":now": {"N": str(now)}, ":ttl": {"N": str(now + self.retention_s)}}),
        )

    def resolve_delete(self, run, step):
        """TransactWriteItems Delete for an IN_FLIGHT/UNKNOWN step an operator confirmed did not run."""
        return {"Delete": {"TableName": self.table, "Key": self._key(run, step), **self._STUCK, **self._stuck_values()}}
