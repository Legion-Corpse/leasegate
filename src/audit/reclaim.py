"""Scheduled sweep: return money stranded in expired leases (runs that never called closeRun), and
surface steps left IN_FLIGHT by a gateway that died mid-call by marking them UNKNOWN (which puts them
in the audit trail and in front of an operator)."""
import logging
import os
import time

import boto3
from botocore.exceptions import ClientError

from leasegate.budget import Budget

log = logging.getLogger()


STALE_AFTER_S = 120  # well past the gateway's 10 s Lambda timeout


def _mark_stale(ddb, table, item):
    try:
        ddb.update_item(
            TableName=table, Key={"pk": item["pk"], "sk": item["sk"]},
            UpdateExpression="SET #state = :unknown, #error = :why, ended_at = :now",
            # Same attempt still IN_FLIGHT: never touch a step that finished or was retried meanwhile.
            ConditionExpression="#state = :in_flight AND attempt = :attempt",
            ExpressionAttributeNames={"#state": "state", "#error": "error"},
            ExpressionAttributeValues={":unknown": {"S": "UNKNOWN"}, ":in_flight": {"S": "IN_FLIGHT"},
                                       ":attempt": item["attempt"], ":now": {"N": str(int(time.time()))},
                                       ":why": {"S": "gateway stopped before recording an outcome"}},
        )
        return True
    except ClientError as e:
        if e.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise
        return False


def reclaim(ddb, table, budget, now=None):
    now = int(now if now is not None else time.time())
    returned, released, stale = 0, 0, 0
    pages = ddb.get_paginator("scan").paginate(
        TableName=table,
        # shortcut: full-table scan; add a sparse GSI on open leases and IN_FLIGHT steps once the table is large.
        FilterExpression="(sk = :lease AND remaining > :z) OR (#state = :in_flight AND started_at < :cutoff)",
        ExpressionAttributeNames={"#state": "state"},
        ExpressionAttributeValues={":lease": {"S": "LEASE"}, ":z": {"N": "0"}, ":in_flight": {"S": "IN_FLIGHT"},
                                   ":cutoff": {"N": str(now - STALE_AFTER_S)}},
        ProjectionExpression="pk, sk, attempt",
    )
    failed = 0
    for page in pages:
        for item in page["Items"]:
            if item["sk"]["S"].startswith("STEP#"):
                try:
                    stale += _mark_stale(ddb, table, item)
                except Exception:
                    log.exception("could not mark stale step %s %s", item["pk"]["S"], item["sk"]["S"])
                    failed += 1
                continue
            run = item["pk"]["S"][len("RUN#"):]
            try:
                got = budget.release(run, only_expired=True)
            except Exception:
                # One contested lease must not stop the sweep; the next run picks it up.
                log.exception("reclaim failed for run %s", run)
                failed += 1
                continue
            if got:
                returned, released = returned + got, released + 1
    return {"leases_released": released, "micros_returned": returned, "stale_steps_marked_unknown": stale,
            "failed": failed}


def handler(event, context=None):
    ddb, table = boto3.client("dynamodb"), os.environ["TABLE_NAME"]
    return reclaim(ddb, table, Budget(ddb, table))
