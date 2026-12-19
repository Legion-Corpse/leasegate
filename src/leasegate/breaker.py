"""Loop breaker: at most `max_repeats` identical calls per run per fixed time window.

The check is a conditional ADD that rides in the same transaction as the step
claim and the debit, so it costs no extra round trip, and a tripped call is
never claimed or charged. Replays of the *same step* never reach it (the step
condition cancels the transaction first). A repeated hash therefore means the
agent keeps issuing new steps with identical tool+args, which is what a stuck
agent looks like; a cycle like A,B,A,B trips on A's count.

Fixed windows (not sliding) because a transaction can't return the count or
branch to reset it: a loop that straddles a window boundary gets up to
2 * max_repeats calls before tripping. It's still bounded per window.
"""
import time


class LoopDetected(Exception):
    pass


class Breaker:
    def __init__(self, table, max_repeats=5, window_s=60, clock=time.time):
        self.table, self.max_repeats, self.window_s, self.clock = table, max_repeats, window_s, clock

    def window_update(self, run, call_hash, max_repeats=None):
        # call_hash: the call's shape signature (leasegate.similarity), so rephrased repeats share a window.
        """TransactWriteItems Update that counts this call; its condition fails once the window is full."""
        now = int(self.clock())
        bucket = now // self.window_s
        return {"Update": {
            "TableName": self.table,
            "Key": {"pk": {"S": f"RUN#{run}"}, "sk": {"S": f"WINDOW#{call_hash}#{bucket}"}},
            "UpdateExpression": "ADD hits :one SET #ttl = :ttl",
            "ConditionExpression": "attribute_not_exists(hits) OR hits < :max",
            # Table TTL attribute. Leases use expires_at, which must never be a TTL (it would delete money).
            "ExpressionAttributeNames": {"#ttl": "ttl"},
            "ExpressionAttributeValues": {":one": {"N": "1"}, ":max": {"N": str(max_repeats or self.max_repeats)},
                                          ":ttl": {"N": str((bucket + 2) * self.window_s)}},
        }}

    @staticmethod
    def window_undo(window_update):
        """Take back the count of a call that never ran (used inside a refund). Unconditional, so the
        refund can't fail on it; if the window item already expired, this recreates it at -1 with a TTL."""
        return {"Update": {
            "TableName": window_update["Update"]["TableName"],
            "Key": window_update["Update"]["Key"],
            "UpdateExpression": "ADD hits :minus_one SET #ttl = if_not_exists(#ttl, :ttl)",
            "ExpressionAttributeNames": {"#ttl": "ttl"},
            "ExpressionAttributeValues": {":minus_one": {"N": "-1"}, ":ttl": {"N": str(int(time.time()) + 86400)}},
        }}

    def tripped(self, max_repeats=None):
        return LoopDetected(f"more than {max_repeats or self.max_repeats} calls of the same shape within {self.window_s}s")
