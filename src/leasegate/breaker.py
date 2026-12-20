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

The per-agent rate limit is the same conditional ADD on one counter per agent per
window, in the same transaction. It caps the calls that reach the claim (policy
refusals and replays never do); it can't stop a flood from using the shared
stage throttle, which counts requests before Lambda runs. The counter is split
into shards picked by (run, step), with limits that add up to the agent's limit:
one counter item would make concurrent runs of an agent conflict in their
transactions. A retried step keeps its shard, so its refusal is stable.
"""
import hashlib
import time


class LoopDetected(Exception):
    pass


class RateLimited(Exception):
    def __init__(self, message, retry_after_s):
        super().__init__(message)
        self.retry_after_s = retry_after_s


def _counter(table, key, limit, ttl):
    """TransactWriteItems Update that adds one to a counter; its condition fails once `limit` is reached."""
    return {"Update": {
        "TableName": table, "Key": key,
        "UpdateExpression": "ADD hits :one SET #ttl = :ttl",
        "ConditionExpression": "attribute_not_exists(hits) OR hits < :max",
        # Table TTL attribute. Leases use expires_at, which must never be a TTL (it would delete money).
        "ExpressionAttributeNames": {"#ttl": "ttl"},
        "ExpressionAttributeValues": {":one": {"N": "1"}, ":max": {"N": str(limit)}, ":ttl": {"N": str(ttl)}},
    }}


class Breaker:
    def __init__(self, table, max_repeats=5, window_s=60, clock=time.time, rate_shards=4):
        self.table, self.max_repeats, self.window_s, self.clock = table, max_repeats, window_s, clock
        self.rate_shards = rate_shards

    def window_update(self, run, call_hash, max_repeats=None):
        # call_hash: the call's shape signature (leasegate.similarity), so rephrased repeats share a window.
        """TransactWriteItems Update that counts this call; its condition fails once the window is full."""
        bucket = int(self.clock()) // self.window_s
        return _counter(self.table, {"pk": {"S": f"RUN#{run}"}, "sk": {"S": f"WINDOW#{call_hash}#{bucket}"}},
                        max_repeats or self.max_repeats, (bucket + 2) * self.window_s)

    def rate_update(self, tenant, agent, limit, window_s, run, step):
        """(Update that counts one call against the agent's per-window limit, shared by all its runs;
        the time its window ends)."""
        bucket = int(self.clock()) // window_s
        shards = min(self.rate_shards, limit)
        # Not crc32: it is linear, so runs whose ids differ in one character usually share a shard at each step.
        shard = int.from_bytes(hashlib.blake2b(f"{run}#{step}".encode(), digest_size=4).digest(), "big") % shards
        shard_limit = limit // shards + (shard < limit % shards)  # the shards' limits sum to `limit`
        key = {"pk": {"S": f"AGENT#{tenant}/{agent}#{shard}"}, "sk": {"S": f"RATE#{bucket}"}}
        return _counter(self.table, key, shard_limit, (bucket + 2) * window_s), (bucket + 1) * window_s

    def rate_limited(self, limit, window_s, ends_at):
        # From the counted window's end, not from now: the window may have rolled over since the write.
        return RateLimited(f"agent is over its limit of {limit} calls per {window_s}s",
                           max(1, ends_at - int(self.clock())))

    @staticmethod
    def window_undo(window_update):
        """Take back a count (loop window or rate limit) of a call that never ran (used inside a refund).
        Unconditional, so the refund can't fail on it; if the item already expired, this recreates it at -1 with a TTL."""
        return {"Update": {
            "TableName": window_update["Update"]["TableName"],
            "Key": window_update["Update"]["Key"],
            "UpdateExpression": "ADD hits :minus_one SET #ttl = if_not_exists(#ttl, :ttl)",
            "ExpressionAttributeNames": {"#ttl": "ttl"},
            "ExpressionAttributeValues": {":minus_one": {"N": "-1"}, ":ttl": {"N": str(int(time.time()) + 86400)}},
        }}

    def tripped(self, max_repeats=None):
        return LoopDetected(f"more than {max_repeats or self.max_repeats} calls of the same shape within {self.window_s}s")
